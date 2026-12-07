"""Unit tests for v2.0 ingestion normalization, funding splicing, anti-look-ahead, and QA."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path
from typing import Optional

import polars as pl

from perpquant.ingest.config import DAY_MS, EIGHT_HOUR_MS, FOUR_HOUR_MS, HOUR_MS, parse_utc_ms
from perpquant.ingest.fetchers import (
    BINANCE_FUNDING_SCHEMA,
    BINANCE_KLINES_SCHEMA,
    COINBASE_SPOT_SCHEMA,
    OKX_FUNDING_SCHEMA,
    OKX_INDEX_SCHEMA,
    OKX_MARK_SCHEMA,
    OKX_OHLCV_SCHEMA,
    parse_binance_funding_csv,
    parse_binance_kline_csv,
)
from perpquant.ingest.normalize import (
    aggregate_1h_to_1d,
    aggregate_1h_to_4h,
    build_panel_1h,
    build_symbol_panel_1h,
)
from perpquant.ingest.quality import audit_funding_overlap, build_quality_report
from perpquant.ingest.storage import merge_and_write_parquet, raw_stream_path


def _write_synthetic_symbol(
    raw_dir: Path,
    symbol: str,
    start_ms: int,
    n_hours: int,
    base_price: float = 100.0,
    include_coinbase: bool = True,
    inject_duplicate_hour: bool = False,
    okx_funding_start_ms: Optional[int] = None,
    include_binance_funding: bool = False,
    omit_all_funding: bool = False,
) -> None:
    ohlcv_rows = []
    mark_rows = []
    index_rows = []
    bin_rows = []
    cb_rows = []

    for i in range(n_hours):
        open_ts = start_ms + i * HOUR_MS
        close_ts = open_ts + HOUR_MS
        p_open = base_price + i * 1.0
        p_high = p_open + 2.5
        p_low = p_open - 1.5
        p_close = p_open + 0.5

        row_ohlcv = {
            "open_ts": open_ts,
            "close_ts": close_ts,
            "open": p_open,
            "high": p_high,
            "low": p_low,
            "close": p_close,
            "volume_contracts": 10.0,
            "volume_base": 1.0,
            "volume_quote": 1000.0 + i,
        }
        ohlcv_rows.append(row_ohlcv)
        if inject_duplicate_hour and i == 2:
            ohlcv_rows.append(row_ohlcv)

        mark_rows.append(
            {
                "open_ts": open_ts,
                "close_ts": close_ts,
                "mark_open": p_open + 0.1,
                "mark_high": p_high + 0.1,
                "mark_low": p_low + 0.1,
                "mark_close": p_close + 0.1,
            }
        )
        index_rows.append(
            {
                "open_ts": open_ts,
                "close_ts": close_ts,
                "index_open": p_open,
                "index_high": p_high,
                "index_low": p_low,
                "index_close": p_close,
            }
        )
        bin_rows.append(
            {
                "open_ts": open_ts,
                "close_ts": close_ts,
                "binance_open": p_open,
                "binance_high": p_high,
                "binance_low": p_low,
                "binance_close": p_close,
                "binance_volume_base": 10.0,
                "binance_volume_quote": 2000.0,
                "binance_trade_count": 50,
                "binance_taker_buy_base": 6.0,
                "binance_taker_buy_quote": 1200.0,
            }
        )
        if include_coinbase:
            cb_rows.append(
                {
                    "open_ts": open_ts,
                    "close_ts": close_ts,
                    "cb_open": p_open + 0.2,
                    "cb_high": p_high + 0.2,
                    "cb_low": p_low + 0.2,
                    "cb_close": p_close + 0.2,
                    "cb_volume_base": 3.0,
                }
            )

    okx_funding_rows = []
    bin_funding_rows = []
    if not omit_all_funding:
        first_8h = (start_ms // EIGHT_HOUR_MS) * EIGHT_HOUR_MS
        end_ms = start_ms + n_hours * HOUR_MS
        f_ts = first_8h
        idx = 1
        okx_cutoff = okx_funding_start_ms if okx_funding_start_ms is not None else first_8h
        while f_ts <= end_ms:
            rate = 0.0001 * idx
            if f_ts >= okx_cutoff:
                okx_funding_rows.append(
                    {"funding_ts": f_ts, "funding_rate": rate, "realized_rate": rate}
                )
            if include_binance_funding:
                # Add +7ms jitter to verify snapping to exact UTC hour
                bin_funding_rows.append(
                    {
                        "funding_ts": f_ts + 7,
                        "funding_interval_h": 8,
                        "funding_rate": rate + 0.00001,
                    }
                )
            f_ts += EIGHT_HOUR_MS
            idx += 1

    for src, stream, rows, schema in [
        ("okx", "ohlcv_1h", ohlcv_rows, OKX_OHLCV_SCHEMA),
        ("okx", "mark_1h", mark_rows, OKX_MARK_SCHEMA),
        ("okx", "index_1h", index_rows, OKX_INDEX_SCHEMA),
        ("okx", "funding_8h", okx_funding_rows, OKX_FUNDING_SCHEMA),
        ("binance", "klines_1h", bin_rows, BINANCE_KLINES_SCHEMA),
    ]:
        p = raw_stream_path(raw_dir, src, stream, symbol)
        p.parent.mkdir(parents=True, exist_ok=True)
        pl.DataFrame(rows, schema=schema).write_parquet(p)

    if bin_funding_rows:
        p_bf = raw_stream_path(raw_dir, "binance", "funding", symbol)
        p_bf.parent.mkdir(parents=True, exist_ok=True)
        pl.DataFrame(bin_funding_rows, schema=BINANCE_FUNDING_SCHEMA).write_parquet(p_bf)

    if include_coinbase:
        p_cb = raw_stream_path(raw_dir, "coinbase", "spot_1h", symbol)
        p_cb.parent.mkdir(parents=True, exist_ok=True)
        pl.DataFrame(cb_rows, schema=COINBASE_SPOT_SCHEMA).write_parquet(p_cb)


class TestIngestNormalization(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.raw_dir = Path(self.tmp.name) / "raw"
        self.t0 = parse_utc_ms("2024-01-01T00:00:00Z")

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_1h_to_4h_and_1d_aggregation_no_lookahead_and_completeness(self) -> None:
        # 26 hours -> 6 complete 4h bars + 1 incomplete 4h bar; 1 complete 1d bar + 1 incomplete 1d bar
        _write_synthetic_symbol(self.raw_dir, "BTC", self.t0, n_hours=26, base_price=100.0)

        p1 = build_symbol_panel_1h(self.raw_dir, "BTC")
        self.assertEqual(p1.height, 26)
        self.assertTrue((p1["close_ts"] - p1["open_ts"] == HOUR_MS).all())

        p4 = aggregate_1h_to_4h(p1)
        self.assertEqual(p4.height, 7)
        b0 = p4.row(0, named=True)
        self.assertEqual(b0["open_ts"], self.t0)
        self.assertEqual(b0["close_ts"], self.t0 + FOUR_HOUR_MS)
        self.assertEqual(b0["n_sub_bars"], 4)
        self.assertTrue(b0["bar_complete"])
        self.assertAlmostEqual(b0["open"], 100.0)
        self.assertAlmostEqual(b0["high"], 105.5)
        self.assertAlmostEqual(b0["low"], 98.5)
        self.assertAlmostEqual(b0["close"], 103.5)
        self.assertAlmostEqual(b0["binance_delta_quote"], 4 * (2 * 1200.0 - 2000.0))

        b6 = p4.row(6, named=True)
        self.assertEqual(b6["n_sub_bars"], 2)
        self.assertFalse(b6["bar_complete"])

        pd = aggregate_1h_to_1d(p1)
        self.assertEqual(pd.height, 2)
        d0 = pd.row(0, named=True)
        self.assertEqual(d0["open_ts"], self.t0)
        self.assertEqual(d0["close_ts"], self.t0 + DAY_MS)
        self.assertEqual(d0["n_sub_bars"], 24)
        self.assertTrue(d0["bar_complete"])
        self.assertEqual(d0["funding_count"], 3)  # 08:00, 16:00, 24:00 settlements
        self.assertAlmostEqual(d0["close"], 123.5)  # hour 23 close (no leak from hour 24!)

        d1 = pd.row(1, named=True)
        self.assertEqual(d1["n_sub_bars"], 2)
        self.assertFalse(d1["bar_complete"])

    def test_funding_8h_alignment_splicing_and_no_fake_zeros(self) -> None:
        # 24 hours: OKX funding starts only at +16h; Binance covers 00h, 08h, 16h, 24h
        _write_synthetic_symbol(
            self.raw_dir,
            "BTC",
            self.t0,
            n_hours=24,
            base_price=100.0,
            okx_funding_start_ms=self.t0 + 16 * HOUR_MS,
            include_binance_funding=True,
        )

        p1 = build_symbol_panel_1h(self.raw_dir, "BTC")
        self.assertTrue(p1["funding_covered"].all())

        # 07:00 -> 08:00 closes at +8h (before OKX retention -> must come from binance_archive)
        r7 = p1.row(7, named=True)
        self.assertTrue(r7["is_funding_bar"])
        self.assertEqual(r7["funding_source"], "binance_archive")
        self.assertAlmostEqual(r7["funding_rate_event"], 0.00021)

        # 15:00 -> 16:00 closes at +16h (inside OKX retention -> OKX overrides Binance!)
        r15 = p1.row(15, named=True)
        self.assertTrue(r15["is_funding_bar"])
        self.assertEqual(r15["funding_source"], "okx")
        self.assertAlmostEqual(r15["funding_rate_event"], 0.0003)

        # Overlap audit verifies 100% timestamp alignment despite +7ms Binance jitter
        ov = audit_funding_overlap(self.raw_dir, ["BTC"])
        self.assertEqual(ov.height, 1)
        self.assertEqual(ov.row(0, named=True)["ts_match_pct"], 100.0)

        # Verify NO fake zeros when funding data is completely missing
        _write_synthetic_symbol(
            self.raw_dir,
            "UNFUNDED",
            self.t0,
            n_hours=8,
            base_price=50.0,
            include_coinbase=False,
            omit_all_funding=True,
        )
        p_unfunded = build_symbol_panel_1h(self.raw_dir, "UNFUNDED")
        self.assertFalse(p_unfunded["funding_covered"].any())
        self.assertTrue(p_unfunded["funding_rate_event"].is_null().all())
        p4_unfunded = aggregate_1h_to_4h(p_unfunded)
        self.assertTrue(p4_unfunded["funding_rate_event"].is_null().all())

    def test_deduplication_and_incremental_merge(self) -> None:
        _write_synthetic_symbol(
            self.raw_dir,
            "ETH",
            self.t0,
            n_hours=8,
            base_price=2000.0,
            inject_duplicate_hour=True,
        )
        p1 = build_symbol_panel_1h(self.raw_dir, "ETH")
        p4 = aggregate_1h_to_4h(p1)
        self.assertEqual(p1.height, 8)
        self.assertEqual(p1["open_ts"].n_unique(), 8)
        self.assertEqual(p4.height, 2)

        path = raw_stream_path(self.raw_dir, "okx", "ohlcv_1h", "TEST")
        batch1 = pl.DataFrame(
            [
                {
                    "open_ts": self.t0,
                    "close_ts": self.t0 + HOUR_MS,
                    "open": 10.0,
                    "high": 11.0,
                    "low": 9.0,
                    "close": 10.5,
                    "volume_contracts": 1.0,
                    "volume_base": 1.0,
                    "volume_quote": 10.0,
                }
            ],
            schema=OKX_OHLCV_SCHEMA,
        )
        batch2 = pl.DataFrame(
            [
                {
                    "open_ts": self.t0,
                    "close_ts": self.t0 + HOUR_MS,
                    "open": 10.0,
                    "high": 12.0,
                    "low": 9.0,
                    "close": 11.0,
                    "volume_contracts": 2.0,
                    "volume_base": 2.0,
                    "volume_quote": 20.0,
                }
            ],
            schema=OKX_OHLCV_SCHEMA,
        )
        merge_and_write_parquet(batch1, path, "open_ts", OKX_OHLCV_SCHEMA)
        merged = merge_and_write_parquet(batch2, path, "open_ts", OKX_OHLCV_SCHEMA)
        self.assertEqual(merged.height, 1)
        self.assertAlmostEqual(merged.row(0, named=True)["close"], 11.0)

    def test_no_survivorship_bias_and_quality_report(self) -> None:
        _write_synthetic_symbol(self.raw_dir, "BTC", self.t0, n_hours=16, base_price=100.0)
        _write_synthetic_symbol(
            self.raw_dir,
            "SUI",
            self.t0 + 8 * HOUR_MS,
            n_hours=8,
            base_price=2.0,
            include_coinbase=False,
        )
        panel_1h = build_panel_1h(self.raw_dir, ["BTC", "SUI"])
        panel_4h = aggregate_1h_to_4h(panel_1h)
        sui_4h = panel_4h.filter(pl.col("symbol") == "SUI")
        self.assertEqual(sui_4h.height, 2)
        self.assertTrue(sui_4h["cb_volume_base"].is_null().all())

        qa_1h = build_quality_report(panel_1h, HOUR_MS)
        qa_btc = qa_1h.filter(pl.col("symbol") == "BTC").row(0, named=True)
        qa_sui = qa_1h.filter(pl.col("symbol") == "SUI").row(0, named=True)
        self.assertEqual(qa_btc["first_ts"], self.t0)
        self.assertEqual(qa_sui["first_ts"], self.t0 + 8 * HOUR_MS)
        self.assertEqual(qa_btc["missing_bars"], 0)
        self.assertEqual(qa_btc["unfunded_bars"], 0)

    def test_binance_csv_parsers_headered_and_headerless(self) -> None:
        kline_row = "1704067200000,42000.0,42500.0,41900.0,42300.0,100.0,1704070799999,4220000.0,5000,60.0,2532000.0,0\n"
        kline_hdr = "open_time,open,high,low,close,volume,close_time,quote_volume,count,taker_buy_volume,taker_buy_quote_volume,ignore\n"
        self.assertEqual(
            parse_binance_kline_csv(kline_row.encode()).to_dicts(),
            parse_binance_kline_csv((kline_hdr + kline_row).encode()).to_dicts(),
        )

        fund_row = "1640995200009,8,0.00010000\n"
        fund_hdr = "calc_time,funding_interval_hours,last_funding_rate\n"
        df_f = parse_binance_funding_csv((fund_hdr + fund_row).encode())
        self.assertEqual(df_f.row(0, named=True)["funding_ts"], 1640995200000)
        self.assertEqual(df_f.row(0, named=True)["funding_interval_h"], 8)


if __name__ == "__main__":
    unittest.main()
