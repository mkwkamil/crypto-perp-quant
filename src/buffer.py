import time
from typing import Any, Dict, List

from src.storage import ParquetStorageEngine


class MicroBatchBuffer:
    def __init__(self, limit: int, storage: ParquetStorageEngine):
        self.limit = limit
        self.storage = storage
        self.orderbook_buffer: List[Dict[str, Any]] = []
        self.trades_buffer: List[Dict[str, Any]] = []

    def add_orderbook(self, payload: Dict[str, Any]) -> None:
        action = payload.get("action", "")
        inst_id = payload.get("arg", {}).get("instId", "")
        local_ts = int(time.time() * 1000)

        for entry in payload.get("data", []):
            self.orderbook_buffer.append(
                {
                    "instId": inst_id,
                    "action": action,
                    "ts": int(entry.get("ts", 0)),
                    "local_ts": local_ts,
                    "seqId": int(entry.get("seqId", -1)),
                    "prevSeqId": int(entry.get("prevSeqId", -1)),
                    "checksum": int(entry.get("checksum", 0)),
                    "asks": entry.get("asks", []),
                    "bids": entry.get("bids", []),
                }
            )

        if len(self.orderbook_buffer) >= self.limit:
            batch = self.orderbook_buffer
            self.orderbook_buffer = []
            self.storage.schedule_flush("orderbook", batch)

    def add_trades(self, payload: Dict[str, Any]) -> None:
        inst_id = payload.get("arg", {}).get("instId", "")
        local_ts = int(time.time() * 1000)

        for entry in payload.get("data", []):
            self.trades_buffer.append(
                {
                    "instId": inst_id,
                    "tradeId": str(entry.get("tradeId", "")),
                    "px": float(entry.get("px", 0.0)),
                    "sz": float(entry.get("sz", 0.0)),
                    "side": str(entry.get("side", "")),
                    "ts": int(entry.get("ts", 0)),
                    "local_ts": local_ts,
                    "count": int(entry.get("count", 1)),
                }
            )

        if len(self.trades_buffer) >= self.limit:
            batch = self.trades_buffer
            self.trades_buffer = []
            self.storage.schedule_flush("trades", batch)

    def flush_remaining(self) -> None:
        if self.orderbook_buffer:
            ob_batch = self.orderbook_buffer
            self.orderbook_buffer = []
            self.storage.schedule_flush("orderbook", ob_batch)

        if self.trades_buffer:
            tr_batch = self.trades_buffer
            self.trades_buffer = []
            self.storage.schedule_flush("trades", tr_batch)
