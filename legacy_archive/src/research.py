from pathlib import Path
from typing import Dict, List, Optional

import polars as pl


class MicrostructureResearchEngine:
    def __init__(self, data_dir: Path = Path("./data")):
        self.data_dir = data_dir

    def _scan_stream(self, stream_name: str) -> Optional[pl.LazyFrame]:
        stream_dir = self.data_dir / f"stream={stream_name}"
        if not stream_dir.exists():
            return None
        files = [
            p
            for p in stream_dir.rglob("*.parquet")
            if not p.name.startswith(".")
        ]
        if not files:
            return None
        return pl.scan_parquet(
            files,
            extra_columns="ignore",
            missing_columns="insert",
        )

    def validate_dataset_health(self) -> Dict[str, object]:
        report: Dict[str, object] = {}
        for stream in (
            "orderbook",
            "trades",
            "signals",
            "funding",
            "liquidations",
            "paper_trades",
            "news",
        ):
            lf = self._scan_stream(stream)
            if lf is None:
                report[stream] = {"rows": 0, "status": "empty"}
                continue
            ts_col = "exit_ts" if stream == "paper_trades" else "ts"
            df = lf.select([ts_col, "local_ts"]).rename({ts_col: "ts"}).sort("ts").collect()
            if df.is_empty():
                report[stream] = {"rows": 0, "status": "empty"}
                continue

            min_ts = int(df["ts"].min())
            max_ts = int(df["ts"].max())
            duration_sec = max(0.0, (max_ts - min_ts) / 1000.0)
            latencies = df["local_ts"] - df["ts"]
            gaps = df["ts"].diff().drop_nulls()
            gap_count_gt_2s = int((gaps > 2000).sum()) if len(gaps) > 0 else 0
            max_gap_ms = int(gaps.max()) if len(gaps) > 0 else 0

            stream_info: Dict[str, object] = {
                "rows": len(df),
                "duration_sec": round(duration_sec, 2),
                "latency_p50_ms": int(latencies.median() or 0),
                "latency_p95_ms": int(latencies.quantile(0.95) or 0),
                "latency_p99_ms": int(latencies.quantile(0.99) or 0),
                "gaps_gt_2s": gap_count_gt_2s,
                "max_gap_ms": max_gap_ms,
            }

            if stream == "orderbook":
                ob_seq = lf.select(["action", "seqId", "prevSeqId"]).collect()
                snapshots = int((ob_seq["action"] == "snapshot").sum())
                stream_info["snapshots"] = snapshots

            report[stream] = stream_info
        return report

    def build_synchronized_dataset(
        self,
        instrument: Optional[str] = None,
        horizons_ms: List[int] = [1000, 5000, 15000, 30000, 60000, 120000, 300000],
        rolling_window_ticks: int = 100,
        max_session_gap_ms: int = 120000,
    ) -> pl.DataFrame:
        sig_lf = self._scan_stream("signals")
        ob_lf = self._scan_stream("orderbook")
        if sig_lf is None or ob_lf is None:
            return pl.DataFrame()

        if instrument:
            sig_lf = sig_lf.filter(pl.col("instId") == instrument)
            ob_lf = ob_lf.filter(pl.col("instId") == instrument)

        sig_df = sig_lf.sort("ts").collect()
        ob_df = (
            ob_lf.select(
                [
                    "ts",
                    "action",
                    "bestBid",
                    "bestAsk",
                    "bidVolTop10",
                    "askVolTop10",
                    pl.col("bids")
                    .list.first()
                    .list.get(1)
                    .cast(pl.Float64)
                    .fill_null(1.0)
                    .alias("bidVolTop1"),
                    pl.col("asks")
                    .list.first()
                    .list.get(1)
                    .cast(pl.Float64)
                    .fill_null(1.0)
                    .alias("askVolTop1"),
                ]
            )
            .sort("ts")
            .unique(subset=["ts"], keep="last")
            .collect()
        )

        if sig_df.is_empty() or ob_df.is_empty():
            return pl.DataFrame()

        base = (
            sig_df.unique(subset=["ts"], keep="last")
            .sort("ts")
            .join_asof(ob_df, on="ts", strategy="backward")
        )

        for col_name, default_val in [
            ("imbalanceTop1", 0.0),
            ("imbalanceTop5", 0.0),
            ("imbalanceTop50", 0.0),
            ("cvdWindow1s", 0.0),
            ("cvdWindow5s", 0.0),
            ("cvdWindow300s", 0.0),
            ("cvdWindow900s", 0.0),
            ("whaleNetDelta300s", 0.0),
            ("bookPersistenceSec", 0.0),
            ("tradeCount5s", 0),
            ("takerBuyRatio5s", 0.5),
            ("liqNetDelta60s", 0.0),
            ("latencyMs", 0),
        ]:
            if col_name not in base.columns or base[col_name].null_count() == len(base):
                base = base.with_columns(pl.lit(default_val).alias(col_name))
            else:
                base = base.with_columns(pl.col(col_name).fill_null(default_val))

        trades_lf = self._scan_stream("trades")
        if trades_lf is not None:
            if instrument:
                trades_lf = trades_lf.filter(pl.col("instId") == instrument)
            tr_df = (
                trades_lf.select(["ts", "px", "sz", "side", "count"])
                .sort("ts")
                .collect()
            )
            if not tr_df.is_empty():
                tr_1s = (
                    tr_df.with_columns(
                        [
                            ((pl.col("ts") // 100) * 100).alias("bucket_ts"),
                            pl.when(pl.col("side") == "buy")
                            .then(pl.col("sz"))
                            .otherwise(-pl.col("sz"))
                            .alias("signed_sz"),
                            pl.when(pl.col("side") == "buy")
                            .then(pl.col("sz"))
                            .otherwise(0.0)
                            .alias("buy_sz"),
                            pl.when(pl.col("side") == "sell")
                            .then(pl.col("sz"))
                            .otherwise(0.0)
                            .alias("sell_sz"),
                        ]
                    )
                    .group_by("bucket_ts")
                    .agg(
                        [
                            pl.col("px").min().alias("tradeMinPx"),
                            pl.col("px").max().alias("tradeMaxPx"),
                            pl.col("signed_sz").sum().alias("bucketDelta"),
                            pl.col("buy_sz").sum().alias("buyVolBucket"),
                            pl.col("sell_sz").sum().alias("sellVolBucket"),
                            pl.col("count").sum().alias("bucketCount"),
                        ]
                    )
                    .sort("bucket_ts")
                )
                base = base.join_asof(
                    tr_1s,
                    left_on="ts",
                    right_on="bucket_ts",
                    strategy="backward",
                    tolerance=500,
                ).drop("bucket_ts", strict=False)

        if "tradeMinPx" not in base.columns:
            base = base.with_columns(
                [
                    pl.col("bestBid").alias("tradeMinPx"),
                    pl.col("bestAsk").alias("tradeMaxPx"),
                    pl.lit(0.0).alias("buyVolBucket"),
                    pl.lit(0.0).alias("sellVolBucket"),
                ]
            )
        else:
            base = base.with_columns(
                [
                    pl.col("tradeMinPx").fill_null(pl.col("bestBid")),
                    pl.col("tradeMaxPx").fill_null(pl.col("bestAsk")),
                    pl.col("buyVolBucket").fill_null(0.0),
                    pl.col("sellVolBucket").fill_null(0.0),
                ]
            )

        liq_lf = self._scan_stream("liquidations")
        if liq_lf is not None:
            liq_df = (
                liq_lf.select(["ts", "side", "sz", "bkPx"])
                .sort("ts")
                .collect()
            )
            if not liq_df.is_empty():
                liq_agg = (
                    liq_df.with_columns(
                        pl.when(pl.col("side") == "buy")
                        .then(pl.col("sz"))
                        .otherwise(-pl.col("sz"))
                        .alias("liqSignedSz")
                    )
                    .group_by("ts")
                    .agg(
                        [
                            pl.col("liqSignedSz").sum().alias("liqSignedEvent"),
                            pl.col("sz").sum().alias("liqAbsEvent"),
                        ]
                    )
                    .sort("ts")
                    .with_columns(
                        [
                            pl.col("liqSignedEvent").cum_sum().alias("cumLiqSigned"),
                            pl.col("liqAbsEvent").cum_sum().alias("cumLiqAbs"),
                        ]
                    )
                )
                base = base.join_asof(
                    liq_agg.select(["ts", "cumLiqSigned", "cumLiqAbs"]),
                    on="ts",
                    strategy="backward",
                ).with_columns(
                    [
                        pl.col("cumLiqSigned").fill_null(0.0),
                        pl.col("cumLiqAbs").fill_null(0.0),
                    ]
                )
                base = base.with_columns(
                    [
                        (
                            pl.col("cumLiqSigned")
                            - pl.col("cumLiqSigned").shift(150).fill_null(0.0)
                        ).alias("liqNet15s"),
                        (
                            pl.col("cumLiqAbs")
                            - pl.col("cumLiqAbs").shift(150).fill_null(0.0)
                        ).alias("liqVol15s"),
                    ]
                ).drop(["cumLiqSigned", "cumLiqAbs"])
            else:
                base = base.with_columns(
                    [
                        pl.lit(0.0).alias("liqNet15s"),
                        pl.lit(0.0).alias("liqVol15s"),
                    ]
                )
        else:
            base = base.with_columns(
                [
                    pl.lit(0.0).alias("liqNet15s"),
                    pl.lit(0.0).alias("liqVol15s"),
                ]
            )

        base = base.with_columns(
            (
                (pl.col("ts").diff().fill_null(0) > max_session_gap_ms)
                .cast(pl.Int32)
                .cum_sum()
            ).alias("session_id")
        )
        base = base.with_columns(
            pl.col("ts").max().over("session_id").alias("session_end_ts")
        )

        win = max(10, min(rolling_window_ticks, len(base)))

        ofi_mean = pl.col("ofiTick").rolling_mean(window_size=win, min_samples=5)
        ofi_std = pl.col("ofiTick").rolling_std(window_size=win, min_samples=5)
        cvd60_mean = pl.col("cvdWindow60s").rolling_mean(window_size=win, min_samples=5)
        cvd60_std = pl.col("cvdWindow60s").rolling_std(window_size=win, min_samples=5)

        price_change_5s_bps = (
            (pl.col("midPrice") - pl.col("midPrice").shift(50))
            / pl.col("midPrice")
            * 10000.0
        ).fill_null(0.0)

        price_change_30s_bps = (
            (pl.col("midPrice") - pl.col("midPrice").shift(300))
            / pl.col("midPrice")
            * 10000.0
        ).fill_null(0.0)

        price_change_300s_bps = (
            (pl.col("midPrice") - pl.col("midPrice").shift(1500))
            / pl.col("midPrice")
            * 10000.0
        ).fill_null(0.0)

        base = base.with_columns(
            [
                (
                    (pl.col("microPrice") - pl.col("midPrice"))
                    / pl.col("midPrice")
                    * 10000.0
                ).alias("microPricePremiumBps"),
                (pl.col("imbalanceTop1") - pl.col("imbalanceTop50")).alias(
                    "bookSlope"
                ),
                (
                    (pl.col("ofiTick") - ofi_mean)
                    / pl.when(ofi_std > 1e-9).then(ofi_std).otherwise(1.0)
                )
                .fill_null(0.0)
                .alias("ofiZScore"),
                (
                    (pl.col("cvdWindow60s") - cvd60_mean)
                    / pl.when(cvd60_std > 1e-9).then(cvd60_std).otherwise(1.0)
                )
                .fill_null(0.0)
                .alias("cvd60sZScore"),
                price_change_5s_bps.alias("priceChange5sBps"),
                price_change_30s_bps.alias("priceChange30sBps"),
                price_change_300s_bps.alias("trend300sBps"),
                pl.col("imbalanceTop10")
                .rolling_mean(window_size=30, min_samples=5)
                .fill_null(0.0)
                .alias("imbalanceTop10Ema"),
                pl.col("imbalanceTop50")
                .rolling_mean(window_size=100, min_samples=10)
                .fill_null(0.0)
                .alias("imbalanceTop50Ema"),
            ]
        )

        future_lookup = base.select(
            [
                pl.col("session_id").alias("future_session_id"),
                pl.col("ts").alias("future_ts"),
                pl.col("midPrice").alias("future_mid"),
            ]
        ).sort("future_ts")

        for h_ms in horizons_ms:
            label = f"{h_ms}ms" if h_ms < 1000 else f"{h_ms // 1000}s"
            target_col = f"target_ts_{label}"
            base = base.with_columns((pl.col("ts") + h_ms).alias(target_col))
            base = base.join_asof(
                future_lookup,
                left_on=target_col,
                right_on="future_ts",
                strategy="forward",
            )
            base = base.with_columns(
                pl.when(pl.col("future_session_id") == pl.col("session_id"))
                .then(
                    (pl.col("future_mid") - pl.col("midPrice"))
                    / pl.col("midPrice")
                    * 10000.0
                )
                .otherwise(None)
                .alias(f"ret_{label}_bps")
            ).drop([target_col, "future_ts", "future_mid", "future_session_id"])

        return base

    @staticmethod
    def evaluate_alpha_patterns(df: pl.DataFrame) -> pl.DataFrame:
        if df.is_empty():
            return pl.DataFrame()

        patterns = [
            (
                "Extreme_Bid_Book_Pressure",
                "LONG",
                (pl.col("imbalanceTop10Ema") > 0.65)
                & (pl.col("microPricePremiumBps") > 0.004)
                & (pl.col("ofiZScore") > 1.2),
            ),
            (
                "Extreme_Ask_Book_Pressure",
                "SHORT",
                (pl.col("imbalanceTop10Ema") < -0.65)
                & (pl.col("microPricePremiumBps") < -0.004)
                & (pl.col("ofiZScore") < -1.2),
            ),
            (
                "Ask_Wall_Absorption_Exhaustion",
                "SHORT",
                (pl.col("cvd60sZScore") > 1.2)
                & (pl.col("imbalanceTop10Ema") < -0.50)
                & (pl.col("priceChange5sBps") <= 0.3),
            ),
            (
                "Bid_Wall_Absorption_Exhaustion",
                "LONG",
                (pl.col("cvd60sZScore") < -1.2)
                & (pl.col("imbalanceTop10Ema") > 0.50)
                & (pl.col("priceChange5sBps") >= -0.3),
            ),
            (
                "Liquidation_Flush_Reversal_Long",
                "LONG",
                (pl.col("liqNet15s") < 0.0)
                & (pl.col("imbalanceTop10") > 0.30),
            ),
            (
                "Liquidation_Flush_Reversal_Short",
                "SHORT",
                (pl.col("liqNet15s") > 0.0)
                & (pl.col("imbalanceTop10") < -0.30),
            ),
        ]

        ret_cols = [
            c
            for c in [
                "ret_1s_bps",
                "ret_5s_bps",
                "ret_15s_bps",
                "ret_30s_bps",
                "ret_60s_bps",
                "ret_120s_bps",
                "ret_300s_bps",
            ]
            if c in df.columns
        ]

        results = []
        for name, direction, cond in patterns:
            sub = df.filter(cond)
            count = len(sub)
            row: Dict[str, object] = {
                "pattern": name,
                "side": direction,
                "signals": count,
            }
            sign = 1.0 if direction == "LONG" else -1.0
            for r_col in ret_cols:
                valid = sub.select(pl.col(r_col).drop_nulls())[r_col]
                short_lbl = r_col.replace("ret_", "").replace("_bps", "")
                if len(valid) > 0:
                    signed_ret = valid * sign
                    mean_edge = float(signed_ret.mean() or 0.0)
                    win_rate = float((signed_ret > 0.0).mean() or 0.0) * 100.0
                    row[f"edge_{short_lbl}_bps"] = round(mean_edge, 3)
                    row[f"win_{short_lbl}_pct"] = round(win_rate, 1)
                else:
                    row[f"edge_{short_lbl}_bps"] = 0.0
                    row[f"win_{short_lbl}_pct"] = 0.0
            results.append(row)

        return pl.DataFrame(results)

    @staticmethod
    def compute_feature_ic(df: pl.DataFrame) -> pl.DataFrame:
        if df.is_empty():
            return pl.DataFrame()

        features = [
            "microPricePremiumBps",
            "ofiTick",
            "ofiZScore",
            "imbalanceTop1",
            "imbalanceTop5",
            "imbalanceTop10",
            "imbalanceTop10Ema",
            "imbalanceTop50",
            "bookSlope",
            "cvdWindow60s",
            "cvd60sZScore",
            "liqNet15s",
        ]
        horizons = [
            c
            for c in [
                "ret_1s_bps",
                "ret_5s_bps",
                "ret_15s_bps",
                "ret_30s_bps",
                "ret_60s_bps",
                "ret_120s_bps",
            ]
            if c in df.columns
        ]

        rows = []
        for feat in features:
            if feat not in df.columns:
                continue
            item: Dict[str, object] = {"feature": feat}
            for h in horizons:
                clean = df.select([feat, h]).drop_nulls()
                short_lbl = h.replace("ret_", "").replace("_bps", "")
                if (
                    len(clean) > 5
                    and (clean[feat].std() or 0.0) > 1e-12
                    and (clean[h].std() or 0.0) > 1e-12
                ):
                    corr = clean.select(pl.corr(feat, h)).item()
                    item[f"corr_{short_lbl}"] = round(float(corr or 0.0), 4)
                else:
                    item[f"corr_{short_lbl}"] = 0.0
            rows.append(item)

        return pl.DataFrame(rows)
