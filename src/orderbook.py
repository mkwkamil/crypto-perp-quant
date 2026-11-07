import zlib
from typing import Any, Dict, List, Optional


def _calc_imbalance(bids: List[List[str]], asks: List[List[str]], levels: int) -> float:
    b_vol = sum(float(level[1]) for level in bids[:levels])
    a_vol = sum(float(level[1]) for level in asks[:levels])
    total = b_vol + a_vol
    return (b_vol - a_vol) / total if total > 0.0 else 0.0


class L2OrderBookState:
    def __init__(self, instrument: str, depth: int = 50):
        self.instrument = instrument
        self.depth = depth
        self.bids: Dict[float, List[str]] = {}
        self.asks: Dict[float, List[str]] = {}
        self.last_seq_id: int = -1
        self.is_synced: bool = False
        self.needs_resync: bool = False

    def reset(self) -> None:
        self.bids.clear()
        self.asks.clear()
        self.last_seq_id = -1
        self.is_synced = False
        self.needs_resync = False

    def _compute_crc32(
        self, sorted_bids: List[List[str]], sorted_asks: List[List[str]]
    ) -> int:
        top_bids = sorted_bids[:25]
        top_asks = sorted_asks[:25]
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
        elif action == "update":
            if not self.is_synced:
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

        best_bid = sorted_bid_prices[0]
        best_ask = sorted_ask_prices[0]

        if best_bid >= best_ask:
            self.is_synced = False
            self.needs_resync = True
            return None

        top_bids = [self.bids[px] for px in sorted_bid_prices[: self.depth]]
        top_asks = [self.asks[px] for px in sorted_ask_prices[: self.depth]]

        if checksum != 0:
            computed_crc = self._compute_crc32(top_bids, top_asks)
            if computed_crc != checksum:
                self.is_synced = False
                self.needs_resync = True
                return None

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
