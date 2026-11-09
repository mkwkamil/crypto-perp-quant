import time
import zlib
from typing import Any, Dict, List, Optional

CHECKSUM_LEVELS = 25


def _calc_imbalance(bids: List[List[str]], asks: List[List[str]], levels: int) -> float:
    b_vol = sum(float(level[1]) for level in bids[:levels])
    a_vol = sum(float(level[1]) for level in asks[:levels])
    total = b_vol + a_vol
    return (b_vol - a_vol) / total if total > 0.0 else 0.0


class L2OrderBookState:
    def __init__(self, instrument: str, depth: int = 50, max_levels: int = 400):
        self.instrument = instrument
        self.depth = depth
        self.max_levels = max(max_levels, depth, CHECKSUM_LEVELS)
        self.bids: Dict[float, List[str]] = {}
        self.asks: Dict[float, List[str]] = {}
        self.last_seq_id: int = -1
        self.is_synced: bool = False
        self.needs_resync: bool = False
        self.awaiting_snapshot: bool = True
        self.reset_at: float = time.monotonic()
        self.valid_since: Optional[float] = None
        self.last_valid_at: Optional[float] = None

    def reset(self) -> None:
        self.bids.clear()
        self.asks.clear()
        self.last_seq_id = -1
        self.is_synced = False
        self.needs_resync = False
        self.awaiting_snapshot = True
        self.reset_at = time.monotonic()
        self.valid_since = None
        self.last_valid_at = None

    def depth_snapshot(self, levels: int, ts: int, local_ts: int) -> Optional[Dict[str, Any]]:
        """Full-depth book (up to ``levels`` per side) for low-frequency deep liquidity snapshots."""
        if not self.is_synced or not self.bids or not self.asks:
            return None
        bid_prices = sorted(self.bids.keys(), reverse=True)[:levels]
        ask_prices = sorted(self.asks.keys())[:levels]
        best_bid, best_ask = bid_prices[0], ask_prices[0]
        return {
            "instId": self.instrument,
            "ts": ts,
            "local_ts": local_ts,
            "seqId": self.last_seq_id,
            "bestBid": best_bid,
            "bestAsk": best_ask,
            "midPrice": 0.5 * (best_bid + best_ask),
            "bidLevels": len(bid_prices),
            "askLevels": len(ask_prices),
            "bids": [self.bids[px] for px in bid_prices],
            "asks": [self.asks[px] for px in ask_prices],
        }

    def stable_duration(self) -> float:
        """Seconds the book stayed validated since the last snapshot (0 if it never validated)."""
        if self.valid_since is None or self.last_valid_at is None:
            return 0.0
        return self.last_valid_at - self.valid_since

    @staticmethod
    def _prune(side_book: Dict[float, List[str]], sorted_prices: List[float], keep: int) -> None:
        for px in sorted_prices[keep:]:
            side_book.pop(px, None)

    def _compute_crc32(
        self, sorted_bids: List[List[str]], sorted_asks: List[List[str]]
    ) -> int:
        top_bids = sorted_bids[:CHECKSUM_LEVELS]
        top_asks = sorted_asks[:CHECKSUM_LEVELS]
        parts: List[str] = []
        max_len = max(len(top_bids), len(top_asks))
        for i in range(max_len):
            if i < len(top_bids):
                parts.append(f"{top_bids[i][0]}:{top_bids[i][1]}")
            if i < len(top_asks):
                parts.append(f"{top_asks[i][0]}:{top_asks[i][1]}")
        raw = ":".join(parts).encode("utf-8")
        crc = zlib.crc32(raw) & 0xFFFFFFFF
        if crc >= 2147483648:
            crc -= 4294967296
        return crc

    @staticmethod
    def _apply_levels(
        side_book: Dict[float, List[str]], levels: List[List[Any]]
    ) -> None:
        for level in levels:
            if len(level) < 2:
                continue
            px_str = str(level[0])
            sz_str = str(level[1])
            px = float(px_str)
            sz = float(sz_str)
            if sz == 0.0:
                side_book.pop(px, None)
            else:
                side_book[px] = [str(item) for item in level]

    def apply_entry(
        self, action: str, entry: Dict[str, Any], local_ts: int
    ) -> Optional[Dict[str, Any]]:
        seq_id = int(entry.get("seqId", -1))
        prev_seq_id = int(entry.get("prevSeqId", -1))
        checksum = int(entry.get("checksum", 0))
        ts = int(entry.get("ts", 0))

        if action == "snapshot":
            self.bids.clear()
            self.asks.clear()
            self._apply_levels(self.bids, entry.get("bids", []))
            self._apply_levels(self.asks, entry.get("asks", []))
            self.last_seq_id = seq_id
            self.is_synced = True
            self.needs_resync = False
            self.awaiting_snapshot = False
        elif action == "update":
            if not self.is_synced:
                if not self.awaiting_snapshot:
                    self.needs_resync = True
                return None
            if seq_id < self.last_seq_id:
                return None
            if prev_seq_id != self.last_seq_id:
                self.is_synced = False
                self.needs_resync = True
                return None
            self._apply_levels(self.bids, entry.get("bids", []))
            self._apply_levels(self.asks, entry.get("asks", []))
            self.last_seq_id = seq_id
        else:
            return None

        sorted_bid_prices = sorted(self.bids.keys(), reverse=True)
        sorted_ask_prices = sorted(self.asks.keys())

        if not sorted_bid_prices or not sorted_ask_prices:
            return None

        if len(sorted_bid_prices) > self.max_levels * 2:
            self._prune(self.bids, sorted_bid_prices, self.max_levels)
        if len(sorted_ask_prices) > self.max_levels * 2:
            self._prune(self.asks, sorted_ask_prices, self.max_levels)

        best_bid = sorted_bid_prices[0]
        best_ask = sorted_ask_prices[0]

        if best_bid >= best_ask:
            self.is_synced = False
            self.needs_resync = True
            return None

        if checksum != 0:
            computed_crc = self._compute_crc32(
                [self.bids[px] for px in sorted_bid_prices[:CHECKSUM_LEVELS]],
                [self.asks[px] for px in sorted_ask_prices[:CHECKSUM_LEVELS]],
            )
            if computed_crc != checksum:
                self.is_synced = False
                self.needs_resync = True
                return None

        now_mono = time.monotonic()
        if self.valid_since is None:
            self.valid_since = now_mono
        self.last_valid_at = now_mono

        top_bids = [self.bids[px] for px in sorted_bid_prices[: self.depth]]
        top_asks = [self.asks[px] for px in sorted_ask_prices[: self.depth]]

        mid_price = 0.5 * (best_bid + best_ask)
        spread = best_ask - best_bid

        bid_vol_top10 = sum(float(level[1]) for level in top_bids[:10])
        ask_vol_top10 = sum(float(level[1]) for level in top_asks[:10])
        imbalance_top1 = _calc_imbalance(top_bids, top_asks, 1)
        imbalance_top5 = _calc_imbalance(top_bids, top_asks, 5)
        imbalance_top10 = _calc_imbalance(top_bids, top_asks, 10)
        imbalance_top50 = _calc_imbalance(top_bids, top_asks, 50)
        latency_ms = local_ts - ts

        return {
            "instId": self.instrument,
            "action": action,
            "ts": ts,
            "local_ts": local_ts,
            "latencyMs": latency_ms,
            "seqId": seq_id,
            "prevSeqId": prev_seq_id,
            "checksum": checksum,
            "bestBid": best_bid,
            "bestAsk": best_ask,
            "midPrice": mid_price,
            "spread": spread,
            "bidVolTop10": bid_vol_top10,
            "askVolTop10": ask_vol_top10,
            "imbalanceTop1": imbalance_top1,
            "imbalanceTop5": imbalance_top5,
            "imbalanceTop10": imbalance_top10,
            "imbalanceTop50": imbalance_top50,
            "asks": top_asks,
            "bids": top_bids,
        }
