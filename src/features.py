from collections import deque
from pathlib import Path
from typing import Any, Deque, Dict, Optional, Tuple

import polars as pl


class _SlidingTradeWindow:
    def __init__(self, window_ms: int):
        self.window_ms = window_ms
        self.events: Deque[Tuple[int, float, float, int]] = deque()
        self.buy_vol: float = 0.0
        self.sell_vol: float = 0.0
        self.trade_count: int = 0

    def add(self, ts: int, buy_vol: float, sell_vol: float, count: int) -> None:
        self.events.append((ts, buy_vol, sell_vol, count))
        self.buy_vol += buy_vol
        self.sell_vol += sell_vol
        self.trade_count += count
        self.evict(ts)

    def evict(self, now_ts: int) -> None:
        cutoff = now_ts - self.window_ms
        while self.events and self.events[0][0] < cutoff:
            _, b_vol, s_vol, cnt = self.events.popleft()
            self.buy_vol = max(0.0, self.buy_vol - b_vol)
            self.sell_vol = max(0.0, self.sell_vol - s_vol)
            self.trade_count = max(0, self.trade_count - cnt)

    @property
    def delta(self) -> float:
        return self.buy_vol - self.sell_vol

    @property
    def total_vol(self) -> float:
        return self.buy_vol + self.sell_vol

    @property
    def buy_ratio(self) -> float:
        tot = self.total_vol
        return self.buy_vol / tot if tot > 0.0 else 0.5


class RealTimeFeatureEngine:
    def __init__(self, instrument: str, window_ms: int = 60000):
        self.instrument = instrument
        self.window_ms = window_ms
        self.cumulative_cvd: float = 0.0
        self.cumulative_ofi: float = 0.0
        self._win_1s = _SlidingTradeWindow(1000)
        self._win_5s = _SlidingTradeWindow(5000)
        self._win_60s = _SlidingTradeWindow(window_ms)
        self._liq_window: Deque[Tuple[int, float, float]] = deque()
        self._win_liq_buy_vol: float = 0.0
        self._win_liq_sell_vol: float = 0.0
        self._prev_best_bid: Optional[float] = None
        self._prev_best_ask: Optional[float] = None
        self._prev_bid_sz: float = 0.0
        self._prev_ask_sz: float = 0.0
        self.latest_funding_rate: float = 0.0
        self.latest_signal: Optional[Dict[str, Any]] = None

    def _evict_liquidations(self, now_ts: int) -> None:
        cutoff = now_ts - self.window_ms
        while self._liq_window and self._liq_window[0][0] < cutoff:
            _, lb_vol, ls_vol = self._liq_window.popleft()
            self._win_liq_buy_vol = max(0.0, self._win_liq_buy_vol - lb_vol)
            self._win_liq_sell_vol = max(0.0, self._win_liq_sell_vol - ls_vol)

    def on_trade(
        self, px: float, sz: float, side: str, ts: int, count: int = 1
    ) -> None:
        buy_vol = sz if side == "buy" else 0.0
        sell_vol = sz if side == "sell" else 0.0
        self.cumulative_cvd += buy_vol - sell_vol
        self._win_1s.add(ts, buy_vol, sell_vol, count)
        self._win_5s.add(ts, buy_vol, sell_vol, count)
        self._win_60s.add(ts, buy_vol, sell_vol, count)

    def on_funding(self, funding_rate: float) -> None:
        self.latest_funding_rate = funding_rate

    def on_liquidation(self, sz: float, side: str, ts: int) -> None:
        lb_vol = sz if side == "buy" else 0.0
        ls_vol = sz if side == "sell" else 0.0
        self._liq_window.append((ts, lb_vol, ls_vol))
        self._win_liq_buy_vol += lb_vol
        self._win_liq_sell_vol += ls_vol
        self._evict_liquidations(ts)

    def on_orderbook(self, ob_record: Dict[str, Any]) -> Dict[str, Any]:
        action = str(ob_record.get("action", "update"))
        ts = int(ob_record["ts"])
        local_ts = int(ob_record["local_ts"])
        latency_ms = int(ob_record["latencyMs"])
        best_bid = float(ob_record["bestBid"])
        best_ask = float(ob_record["bestAsk"])
        mid_price = float(ob_record["midPrice"])
        spread = float(ob_record["spread"])
        imbalance_top1 = float(ob_record["imbalanceTop1"])
        imbalance_top5 = float(ob_record["imbalanceTop5"])
        imbalance_top10 = float(ob_record["imbalanceTop10"])
        imbalance_top50 = float(ob_record["imbalanceTop50"])

        bids = ob_record["bids"]
        asks = ob_record["asks"]
        bid_sz_0 = float(bids[0][1]) if bids else 0.0
        ask_sz_0 = float(asks[0][1]) if asks else 0.0

        top_sz_sum = bid_sz_0 + ask_sz_0
        micro_price = (
            (best_bid * ask_sz_0 + best_ask * bid_sz_0) / top_sz_sum
            if top_sz_sum > 0.0
            else mid_price
        )

        ofi_tick = 0.0
        if (
            action != "snapshot"
            and self._prev_best_bid is not None
            and self._prev_best_ask is not None
        ):
            if best_bid > self._prev_best_bid:
                e_bid = bid_sz_0
            elif best_bid == self._prev_best_bid:
                e_bid = bid_sz_0 - self._prev_bid_sz
            else:
                e_bid = -self._prev_bid_sz

            if best_ask < self._prev_best_ask:
                e_ask = ask_sz_0
            elif best_ask == self._prev_best_ask:
                e_ask = ask_sz_0 - self._prev_ask_sz
            else:
                e_ask = -self._prev_ask_sz

            ofi_tick = e_bid - e_ask

        self._prev_best_bid = best_bid
        self._prev_best_ask = best_ask
        self._prev_bid_sz = bid_sz_0
        self._prev_ask_sz = ask_sz_0
        self.cumulative_ofi += ofi_tick

        self._win_1s.evict(ts)
        self._win_5s.evict(ts)
        self._win_60s.evict(ts)
        self._evict_liquidations(ts)

        liq_net_delta = self._win_liq_buy_vol - self._win_liq_sell_vol

        signal = {
            "instId": self.instrument,
            "ts": ts,
            "local_ts": local_ts,
            "latencyMs": latency_ms,
            "midPrice": mid_price,
            "microPrice": micro_price,
            "spread": spread,
            "ofiTick": ofi_tick,
            "cumulativeOfi": self.cumulative_ofi,
            "imbalanceTop1": imbalance_top1,
            "imbalanceTop5": imbalance_top5,
            "imbalanceTop10": imbalance_top10,
            "imbalanceTop50": imbalance_top50,
            "cumulativeCvd": self.cumulative_cvd,
            "cvdWindow1s": self._win_1s.delta,
            "cvdWindow5s": self._win_5s.delta,
            "cvdWindow60s": self._win_60s.delta,
            "tradeCount5s": self._win_5s.trade_count,
            "takerBuyRatio5s": self._win_5s.buy_ratio,
            "takerBuyRatio60s": self._win_60s.buy_ratio,
            "liqNetDelta60s": liq_net_delta,
            "fundingRate": self.latest_funding_rate,
        }
        self.latest_signal = signal
        return signal


class OfflineFeatureAnalyzer:
    @staticmethod
    def build_cvd_bars(data_dir: Path, bar_interval_ms: int = 1000) -> pl.DataFrame:
        trades_glob = str(data_dir / "stream=trades" / "**" / "*.parquet")
        lf = pl.scan_parquet(trades_glob)
        signed_vol = (
            pl.when(pl.col("side") == "buy")
            .then(pl.col("sz"))
            .otherwise(-pl.col("sz"))
        )
        buy_vol = (
            pl.when(pl.col("side") == "buy").then(pl.col("sz")).otherwise(0.0)
        )
        sell_vol = (
            pl.when(pl.col("side") == "sell").then(pl.col("sz")).otherwise(0.0)
        )

        bars = (
            lf.with_columns(
                [
                    ((pl.col("ts") // bar_interval_ms) * bar_interval_ms).alias(
                        "bar_ts"
                    ),
                    signed_vol.alias("delta"),
                    buy_vol.alias("buy_vol"),
                    sell_vol.alias("sell_vol"),
                    (pl.col("px") * pl.col("sz")).alias("notional"),
                ]
            )
            .group_by(["instId", "bar_ts"])
            .agg(
                [
                    pl.col("px").first().alias("open"),
                    pl.col("px").max().alias("high"),
                    pl.col("px").min().alias("low"),
                    pl.col("px").last().alias("close"),
                    pl.col("sz").sum().alias("volume"),
                    (pl.col("notional").sum() / pl.col("sz").sum()).alias("vwap"),
                    pl.col("buy_vol").sum().alias("buyVolume"),
                    pl.col("sell_vol").sum().alias("sellVolume"),
                    pl.col("delta").sum().alias("barDelta"),
                    pl.col("count").sum().alias("tradeCount"),
                ]
            )
            .sort("bar_ts")
            .with_columns(pl.col("barDelta").cum_sum().alias("cumulativeCvd"))
            .collect()
        )
        return bars
