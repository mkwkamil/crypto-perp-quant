"""Deterministic tests of Stage 2 features (walls, news events, CVD divergences) on synthetic data.

Run: ``./.venv/bin/python -m unittest discover -s tests -v``
"""

import io
import shutil
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime, timezone
from pathlib import Path

import polars as pl

from analyzer import MarketDataLoader, TimeRange
from analyzer.__main__ import main
from analyzer.features import DivergenceConfig, FeatureEngine, WallConfig

T0 = 1_794_000_000_000
SEC = 1_000
MIN = 60_000


def _write(root: Path, stream: str, rows: list, seq: int = 0) -> None:
    frame = pl.DataFrame(rows)
    flush = int(frame["ts"].max()) + 1_000
    date = datetime.fromtimestamp(flush / 1000, tz=timezone.utc).strftime("%Y-%m-%d")
    folder = root / f"stream={stream}" / f"date={date}"
    folder.mkdir(parents=True, exist_ok=True)
    frame.write_parquet(folder / f"okx_{stream}_{flush}_{seq}.parquet")


def _trade(i: int, px: float, sz: float, side: str, ts: int) -> dict:
    return {"instId": "BTC-USDT-SWAP", "tradeId": str(i), "px": px, "sz": sz, "side": side, "ts": ts, "local_ts": ts + 5, "count": 1}


def _level(px: float, sz: float) -> list:
    return [str(px), str(sz), "0", "1"]


class FeatureCase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="analyzer_features_"))
        self.data = self.tmp / "data"

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)

    def engine(self) -> FeatureEngine:
        return FeatureEngine(MarketDataLoader(data_dir=self.data, cache_dir=self.tmp / "cache"))


def _book(t: int, walls: dict) -> dict:
    live = {key for key, (first, last) in walls.items() if first <= t <= last}
    bids = [_level(99.4, 1)] + [_level(px, 2_000_000) for side, px in sorted(live, key=lambda k: -k[1]) if side == "bid"] + [_level(90.0, 1)]
    asks = [_level(99.6, 1)] + [_level(px, 2_000_000) for side, px in sorted(live, key=lambda k: k[1]) if side == "ask"] + [_level(110.0, 1)]
    return {"instId": "BTC-USDT-SWAP", "ts": T0 + t * SEC, "local_ts": T0 + t * SEC + 20, "bids": bids, "asks": asks}


class WallFateTest(FeatureCase):
    """Walls of ~2M USD (BTC ctVal 0.01, 2M contracts) on one OKX depth book, one per fate."""

    WALLS = {
        ("bid", 99.0): (0, 30),
        ("ask", 101.0): (0, 40),
        ("bid", 98.0): (0, 150),
        ("ask", 105.0): (0, 50),
        ("bid", 97.0): (0, 300),
        ("ask", 100.5): (45, 70),
        ("ask", 103.0): (0, 60),
        ("ask", 103.05): (60, 120),
    }

    def setUp(self) -> None:
        super().setUp()
        _write(self.data, "depth", [_book(t, self.WALLS) for t in range(0, 301, 5)])
        tape = [(0, 99.5, 10, "buy"), (5, 99.5, 10, "buy")]
        tape += [(t, 99.0, 400_000, "sell") for t in (10, 15, 20)]
        tape += [(25, 99.5, 10, "buy"), (30, 99.6, 10, "buy"), (38, 100.97, 10, "buy"), (45, 100.0, 10, "sell")]
        tape += [(60, 100.5, 1_000, "buy"), (70, 100.0, 10, "sell"), (80, 99.5, 10, "sell"), (90, 99.5, 10, "sell")]
        tape += [(100, 99.2, 10, "sell"), (110, 98.5, 10, "sell"), (120, 98.5, 10, "sell")]
        tape += [(t, 98.0, 500_000, "sell") for t in (130, 135, 140)]
        tape += [(150, 97.9, 10, "sell")] + [(t, 97.95, 10, "sell") for t in range(160, 301, 10)]
        _write(self.data, "trades", [_trade(i, px, sz, side, T0 + t * SEC) for i, (t, px, sz, side) in enumerate(tape)])

    def test_each_wall_gets_its_fate(self):
        walls = self.engine().walls("BTC", TimeRange(T0, T0 + 301 * SEC))
        fate = {(r["side"], r["px"]): r for r in walls.iter_rows(named=True)}
        self.assertEqual(
            {key: row["status"] for key, row in fate.items()},
            {
                ("bid", 99.0): "ABSORBED",
                ("ask", 101.0): "SPOOFED",
                ("bid", 98.0): "BROKEN",
                ("ask", 105.0): "CANCELLED",
                ("bid", 97.0): "ACTIVE",
                ("ask", 100.5): "FADED_AT_TOUCH",
                ("ask", 103.0): "MOVED",
                ("ask", 103.05): "CANCELLED",
            },
        )
        absorbed = fate[("bid", 99.0)]
        self.assertEqual((absorbed["start_ts"], absorbed["last_seen_ts"], absorbed["end_ts"]), (T0, T0 + 30 * SEC, T0 + 35 * SEC))
        self.assertEqual(absorbed["end_uncertainty_s"], 5.0)
        moved, landed = fate[("ask", 103.0)], fate[("ask", 103.05)]
        self.assertEqual(moved["moved_to"], landed["wall_id"])
        self.assertEqual((moved["track_id"], landed["track_id"]), (moved["wall_id"], moved["wall_id"]))
        self.assertIsNone(fate[("ask", 105.0)]["moved_to"])
        self.assertAlmostEqual(absorbed["peak_usd"], 1_980_000.0)
        self.assertAlmostEqual(absorbed["executed_usd"], 3 * 396_000.0)
        self.assertEqual(absorbed["role"], "support")
        self.assertAlmostEqual(fate[("ask", 101.0)]["min_distance_bps"], (101.0 - 100.97) / 101.0 * 1e4)
        self.assertTrue(fate[("bid", 98.0)]["crossed"])
        self.assertIsNone(fate[("bid", 97.0)]["end_ts"])

    def test_cli_commands_run(self):
        base = ["--data-dir", str(self.data), "--cache-dir", str(self.tmp / "cache")]
        commands = [
            ["coverage"],
            ["bars", "--interval", "1m", "--start", "all"],
            ["venues", "--start", "all"],
            ["walls", "--start", "all", "--all"],
            ["events", "--start", "all"],
            ["divergences", "--interval", "1m", "--start", "all", "--venues", "okx"],
            ["news", "--start", "all"],
        ]
        for command in commands:
            out = io.StringIO()
            with redirect_stdout(out), redirect_stderr(io.StringIO()):
                code = main(base + command)
            self.assertIn(code, (0, 2), command)
            self.assertTrue(out.getvalue() or code == 2, command)
        out = io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(main(base + ["walls", "--start", "all"]), 0)
        self.assertIn("ABSORBED", out.getvalue())
        self.assertTrue(any((self.tmp / "cache").rglob("*.parquet")))

    def test_threshold_and_summary(self):
        engine = self.engine()
        self.assertEqual(engine.walls("BTC", TimeRange(T0, T0 + 301 * SEC), WallConfig(min_usd=2_500_000.0)).height, 0)
        summary = engine.wall_summary(engine.walls("BTC", TimeRange(T0, T0 + 301 * SEC)))
        self.assertEqual(summary["walls"].sum(), len(self.WALLS))
        with self.assertRaises(ValueError):
            WallConfig(min_usd=400_000.0)


class BookFullWallTest(FeatureCase):
    """A ``book_full``-only bid wall (60 s snapshots) withdrawn somewhere between 60 s and 120 s."""

    WALLS = {("bid", 99.0): (0, 60)}

    def setUp(self) -> None:
        super().setUp()
        tape = [(t, 100.0) for t in range(0, 61, 10)] + [(90, 99.0)] + [(t, 100.0) for t in range(100, 241, 10)]
        _write(self.data, "trades", [_trade(i, px, 10, "buy", T0 + t * SEC) for i, (t, px) in enumerate(tape)])
        _write(self.data, "book_full", [_book(t, self.WALLS) for t in (0, 60)], 0)

    def _late_snapshots(self) -> None:
        _write(self.data, "book_full", [_book(t, self.WALLS) for t in (120, 180, 240)], 1)

    def test_price_after_unseen_withdrawal_is_not_a_touch(self):
        self._late_snapshots()
        wall = self.engine().walls("BTC", TimeRange(T0, T0 + 241 * SEC)).row(0, named=True)
        self.assertEqual((wall["sources"], wall["end_uncertainty_s"]), ("book_full", 60.0))
        self.assertFalse(wall["touched"])
        self.assertEqual(wall["status"], "CANCELLED")

    def test_fate_resolved_after_range_end_and_cache_refresh(self):
        engine = self.engine()
        tr = TimeRange(T0, T0 + 100 * SEC)
        self.assertEqual(engine.walls("BTC", tr)["status"].to_list(), ["ACTIVE"])
        self._late_snapshots()
        self.assertEqual(engine.walls("BTC", tr)["status"].to_list(), ["CANCELLED"])
        self.assertEqual(engine.walls("BTC", tr, WallConfig(resolve_after_range=False))["status"].to_list(), ["ACTIVE"])


class NewsEventTest(FeatureCase):
    def setUp(self) -> None:
        super().setUp()
        tape = [(t, 100.0) for t in range(0, 61, 10)] + [(t, 100.5) for t in range(70, 1_500, 30)]
        _write(self.data, "trades", [_trade(i, px, 10, "buy", T0 + t * SEC) for i, (t, px) in enumerate(tape)])
        news = [
            ("BTC ETF approved", "BULLISH", "HIGH", "BTC", "a"),
            ("BTC miner sells", "BEARISH", "MEDIUM", "BTC", "b"),
            ("BTC low impact", "BULLISH", "LOW", "BTC", "c"),
            ("BTC neutral", "NEUTRAL", "HIGH", "BTC", "d"),
            ("ETH only", "BULLISH", "HIGH", "ETH", "e"),
        ]
        _write(self.data, "news", [
            {"ts": T0 + 61 * SEC, "local_ts": T0 + 62 * SEC, "source": "S", "title": title, "pub_date": "", "sentiment": sentiment, "impact": impact, "related_symbols": related, "link": link}
            for title, sentiment, impact, related, link in news
        ])

    def test_events_mapped_to_bar_with_drift_and_reaction(self):
        events = self.engine().news_events("BTC", TimeRange(T0, T0 + 30 * MIN), "5m")
        self.assertEqual(events["title"].sort().to_list(), ["BTC ETF approved", "BTC miner sells"])
        self.assertTrue((events["bar_time"].dt.epoch("ms") == T0).all())
        bullish = events.filter(pl.col("sentiment") == "BULLISH").row(0, named=True)
        bearish = events.filter(pl.col("sentiment") == "BEARISH").row(0, named=True)
        self.assertAlmostEqual(bullish["price"], 100.0)
        self.assertAlmostEqual(bullish["drift_15m_bps"], 50.0)
        self.assertAlmostEqual(bullish["aligned_15m_bps"], 50.0)
        self.assertAlmostEqual(bearish["aligned_15m_bps"], -50.0)
        self.assertEqual((bullish["reaction"], bearish["reaction"]), ("WITH_SENTIMENT", "AGAINST_SENTIMENT"))
        self.assertGreater(bullish["cvd_15m_usd"], 0)
        self.assertFalse(bullish["data_ok"])


class DivergenceTest(FeatureCase):
    HIGHS = [100.0, 100.2, 100.4, 100.6, 100.8, 101.0, 100.7, 100.5, 100.6, 100.8, 101.2, 101.5, 102.0]

    def setUp(self) -> None:
        super().setUp()
        prices = self.HIGHS + [102.0 - 0.3 * (i + 1) for i in range(17)]
        rows = []
        for minute, px in enumerate(prices):
            if minute <= 5:
                sz, side = 1_000_000, "buy"
            elif minute <= 12:
                sz, side = 500_000, "sell"
            else:
                sz, side = 10, "buy"
            rows.append(_trade(minute, px, sz, side, T0 + minute * MIN + 30 * SEC))
        _write(self.data, "trades", rows)
        _write(self.data, "mark_price", [
            {"instId": "BTC-USDT-SWAP", "markPx": 100.0, "ts": T0 + s * SEC, "local_ts": T0 + s * SEC + 50} for s in range(30 * 60)
        ])

    def test_bearish_divergence_on_higher_high_with_lower_cvd(self):
        engine = self.engine()
        found = engine.cvd_divergences("BTC", "1m", TimeRange(T0, T0 + 30 * MIN), DivergenceConfig(pivot_bars=2), venues=["okx"])
        self.assertEqual(found.height, 1)
        row = found.row(0, named=True)
        self.assertEqual(row["kind"], "BEARISH")
        self.assertEqual(
            [row[c].timestamp() * 1000 for c in ("time_1", "time_2", "confirm_time")],
            [T0 + 5 * MIN, T0 + 12 * MIN, T0 + 14 * MIN],
        )
        self.assertEqual((row["price_1"], row["price_2"]), (101.0, 102.0))
        self.assertLess(row["cvd_2"], row["cvd_1"])
        self.assertEqual(row["venues_diverging"], "okx")
        self.assertGreater(row["fwd_3_aligned_bps"], 0)
        self.assertEqual(engine.divergence_summary(found)["signals"].to_list(), [1])

    def test_swing_and_flow_thresholds(self):
        engine = self.engine()
        tr = TimeRange(T0, T0 + 30 * MIN)
        found = engine.cvd_divergences("BTC", "1m", tr, DivergenceConfig(pivot_bars=2), venues=["okx"]).row(0, named=True)
        self.assertAlmostEqual(found["swing_bps"], (101.0 - 100.5) / 101.0 * 1e4)
        self.assertGreater(found["swing_atr"], 1.0)
        self.assertAlmostEqual(found["cvd_change_share"], -1.0)
        for config in (DivergenceConfig(pivot_bars=2, min_swing_atr=found["swing_atr"] + 0.01), DivergenceConfig(pivot_bars=2, min_cvd_share=1.01)):
            self.assertEqual(engine.cvd_divergences("BTC", "1m", tr, config, venues=["okx"]).height, 0)

    def test_no_signal_when_flow_confirms(self):
        found = self.engine().cvd_divergences("BTC", "1m", TimeRange(T0, T0 + 4 * MIN), DivergenceConfig(pivot_bars=2), venues=["okx"])
        self.assertEqual(found.height, 0)
        self.assertIn("confirm_time", found.columns)


if __name__ == "__main__":
    unittest.main()
