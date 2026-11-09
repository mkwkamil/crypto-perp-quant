import time
from typing import Any, Dict, List

from src.features import RealTimeFeatureEngine
from src.live_paper import LivePaperExecutionEngine
from src.orderbook import L2OrderBookState
from src.storage import ParquetStorageEngine


def _safe_str(val: Any) -> str:
    if val is None:
        return ""
    if isinstance(val, (bytes, bytearray)):
        return val.decode("utf-8", errors="replace")
    return str(val).encode("utf-8", errors="replace").decode("utf-8")


def _safe_float(val: Any, default: float = 0.0) -> float:
    if val in (None, ""):
        return default
    try:
        return float(val)
    except (ValueError, TypeError):
        return default


def _safe_int(val: Any, default: int = 0) -> int:
    if val in (None, ""):
        return default
    try:
        return int(val)
    except (ValueError, TypeError):
        return default


class MicroBatchBuffer:
    def __init__(
        self,
        limits: Dict[str, int],
        storage: ParquetStorageEngine,
        target_instrument: str = "BTC-USDT-SWAP",
        orderbook_depth: int = 50,
        flush_interval_sec: float = 60.0,
        feature_window_ms: int = 60000,
        exec_mode: str = "DRY_RUN",
        contracts: int = 1,
    ):
        self.limits = limits
        self.storage = storage
        self.target_instrument = _safe_str(target_instrument)
        self.orderbook_depth = orderbook_depth
        self.flush_interval_sec = flush_interval_sec
        self.orderbook_state = L2OrderBookState(
            instrument=self.target_instrument,
            depth=self.orderbook_depth,
        )
        self.feature_engine = RealTimeFeatureEngine(
            instrument=self.target_instrument,
            window_ms=feature_window_ms,
        )
        self.live_paper = LivePaperExecutionEngine(
            instrument=self.target_instrument,
            exec_mode=exec_mode,
            contracts=contracts,
        )
        now = time.monotonic()
        self.buffers: Dict[str, List[Dict[str, Any]]] = {
            "orderbook": [],
            "trades": [],
            "funding": [],
            "liquidations": [],
            "signals": [],
            "paper_trades": [],
        }
        self.last_flush_ts: Dict[str, float] = {
            "orderbook": now,
            "trades": now,
            "funding": now,
            "liquidations": now,
            "signals": now,
            "paper_trades": now,
        }

    def _flush_stream(self, stream_key: str) -> None:
        buf = self.buffers[stream_key]
        if not buf:
            return
        self.buffers[stream_key] = []
        self.last_flush_ts[stream_key] = time.monotonic()
        self.storage.schedule_flush(stream_key, buf)

    def _check_and_flush(self, stream_key: str) -> None:
        buf = self.buffers[stream_key]
        limit = self.limits.get(stream_key, 5000)
        if len(buf) >= limit:
            self._flush_stream(stream_key)

    def flush_expired(self) -> None:
        now = time.monotonic()
        for stream_key, buf in self.buffers.items():
            if buf and (now - self.last_flush_ts[stream_key]) >= self.flush_interval_sec:
                self._flush_stream(stream_key)

    def add_orderbook(self, payload: Dict[str, Any]) -> bool:
        action = _safe_str(payload.get("action", "snapshot"))
        inst_id = _safe_str(payload.get("arg", {}).get("instId", ""))
        if inst_id != self.target_instrument:
            return True

        local_ts = int(time.time() * 1000)
        ob_buf = self.buffers["orderbook"]
        sig_buf = self.buffers["signals"]

        for entry in payload.get("data", []):
            record = self.orderbook_state.apply_entry(action, entry, local_ts)
            if self.orderbook_state.needs_resync:
                return False
            if record is not None:
                ob_buf.append(record)
                signal = self.feature_engine.on_orderbook(record)
                sig_buf.append(signal)
                closed_trade = self.live_paper.on_tick(record, signal)
                if closed_trade is not None:
                    self.buffers["paper_trades"].append(closed_trade)
                    self._check_and_flush("paper_trades")

        self._check_and_flush("orderbook")
        self._check_and_flush("signals")
        return True

    def add_trades(self, payload: Dict[str, Any]) -> None:
        arg_inst_id = _safe_str(payload.get("arg", {}).get("instId", ""))
        local_ts = int(time.time() * 1000)
        buf = self.buffers["trades"]

        for entry in payload.get("data", []):
            inst_id = _safe_str(entry.get("instId", arg_inst_id))
            if inst_id != self.target_instrument:
                continue

            trade_id = _safe_str(entry.get("tradeId", ""))
            px = _safe_float(entry.get("px"))
            sz = _safe_float(entry.get("sz"))
            side = _safe_str(entry.get("side", ""))
            ts = _safe_int(entry.get("ts"), 0)
            count = _safe_int(entry.get("count"), 1)

            self.feature_engine.on_trade(px=px, sz=sz, side=side, ts=ts, count=count)
            closed_trade = self.live_paper.on_trade(px=px, sz=sz, side=side, ts=ts)
            if closed_trade is not None:
                self.buffers["paper_trades"].append(closed_trade)
                self._check_and_flush("paper_trades")
            buf.append(
                {
                    "instId": inst_id,
                    "tradeId": trade_id,
                    "px": px,
                    "sz": sz,
                    "side": side,
                    "ts": ts,
                    "local_ts": local_ts,
                    "count": count,
                }
            )

        self._check_and_flush("trades")

    def add_funding(self, payload: Dict[str, Any]) -> None:
        arg_inst_id = _safe_str(payload.get("arg", {}).get("instId", ""))
        local_ts = int(time.time() * 1000)
        buf = self.buffers["funding"]

        for entry in payload.get("data", []):
            inst_id = _safe_str(entry.get("instId", arg_inst_id))
            if inst_id != self.target_instrument:
                continue

            funding_rate = _safe_float(entry.get("fundingRate"))
            self.feature_engine.on_funding(funding_rate)

            buf.append(
                {
                    "instId": inst_id,
                    "instType": _safe_str(entry.get("instType", "SWAP")),
                    "fundingRate": funding_rate,
                    "nextFundingRate": _safe_float(entry.get("nextFundingRate")),
                    "minFundingRate": _safe_float(entry.get("minFundingRate")),
                    "maxFundingRate": _safe_float(entry.get("maxFundingRate")),
                    "premium": _safe_float(entry.get("premium")),
                    "settFundingRate": _safe_float(entry.get("settFundingRate")),
                    "settState": _safe_str(entry.get("settState", "")),
                    "method": _safe_str(entry.get("method", "")),
                    "fundingTime": _safe_int(entry.get("fundingTime"), 0),
                    "nextFundingTime": _safe_int(entry.get("nextFundingTime"), 0),
                    "ts": _safe_int(entry.get("ts"), 0),
                    "local_ts": local_ts,
                }
            )

        self._check_and_flush("funding")

    def add_liquidations(self, payload: Dict[str, Any]) -> None:
        local_ts = int(time.time() * 1000)
        buf = self.buffers["liquidations"]

        for entry in payload.get("data", []):
            inst_id = _safe_str(entry.get("instId", ""))
            if inst_id != self.target_instrument:
                continue

            inst_type = _safe_str(entry.get("instType", "SWAP"))
            uly = _safe_str(entry.get("uly", ""))
            total_loss = _safe_float(entry.get("totalLoss"))

            for detail in entry.get("details", []):
                side = _safe_str(detail.get("side", ""))
                sz = _safe_float(detail.get("sz"))
                ts = _safe_int(detail.get("ts"), 0)

                self.feature_engine.on_liquidation(sz=sz, side=side, ts=ts)
                self.live_paper.on_liquidation(sz=sz, side=side, ts=ts)
                buf.append(
                    {
                        "instId": inst_id,
                        "instType": inst_type,
                        "uly": uly,
                        "totalLoss": total_loss,
                        "side": side,
                        "posSide": _safe_str(detail.get("posSide", "")),
                        "bkPx": _safe_float(detail.get("bkPx")),
                        "sz": sz,
                        "bkLoss": _safe_float(detail.get("bkLoss")),
                        "ccy": _safe_str(detail.get("ccy", "")),
                        "ts": ts,
                        "local_ts": local_ts,
                    }
                )

        self._check_and_flush("liquidations")

    def flush_remaining(self) -> None:
        for stream_key in list(self.buffers.keys()):
            self._flush_stream(stream_key)
