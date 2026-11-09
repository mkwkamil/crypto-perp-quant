import asyncio
import json
import logging
import websockets
from websockets.exceptions import ConnectionClosed

from src.buffer import MicroBatchBuffer
from src.config import IngestionConfig
from src.storage import ParquetStorageEngine

logger = logging.getLogger("OKXIngestor.Client")

ORDERBOOK_CHANNELS = {"books", "books5", "bbo-tbt", "books-l2-tbt", "books50-l2-tbt"}


class OKXMarketDataClient:
    def __init__(self, config: IngestionConfig):
        self.config = config
        self.storage = ParquetStorageEngine(config.data_dir)
        self.buffer = MicroBatchBuffer(
            limits=config.buffer_limits,
            storage=self.storage,
            target_instrument=config.instrument,
            orderbook_depth=config.orderbook_depth,
            flush_interval_sec=config.flush_interval_sec,
            feature_window_ms=config.feature_window_ms,
            exec_mode=config.exec_mode,
            contracts=config.contracts,
        )
        self._stop_event = asyncio.Event()

    def _build_subscription_msg(self) -> str:
        args = [
            {
                "channel": self.config.orderbook_channel,
                "instId": self.config.instrument,
            },
            {
                "channel": self.config.trades_channel,
                "instId": self.config.instrument,
            },
        ]
        if self.config.inst_type == "SWAP" or self.config.instrument.endswith("-SWAP"):
            args.extend(
                [
                    {
                        "channel": self.config.funding_channel,
                        "instId": self.config.instrument,
                    },
                    {
                        "channel": self.config.liquidation_channel,
                        "instType": self.config.inst_type,
                        "instId": self.config.instrument,
                    },
                ]
            )
        return json.dumps({"op": "subscribe", "args": args})

    async def _resync_orderbook(self, ws: websockets.ClientConnection) -> None:
        logger.warning(
            f"OrderBook sequence/checksum mismatch detected for {self.config.instrument}. "
            "Triggering hot resync..."
        )
        self.buffer.orderbook_state.reset()
        arg = [
            {
                "channel": self.config.orderbook_channel,
                "instId": self.config.instrument,
            }
        ]
        await ws.send(json.dumps({"op": "unsubscribe", "args": arg}))
        await asyncio.sleep(0.1)
        await ws.send(json.dumps({"op": "subscribe", "args": arg}))

    async def _heartbeat_loop(self, ws: websockets.ClientConnection) -> None:
        while not self._stop_event.is_set():
            await asyncio.sleep(self.config.ping_interval_sec)
            await ws.send("ping")

    async def _periodic_flush_loop(self) -> None:
        check_interval = min(5.0, max(0.5, self.config.flush_interval_sec / 4.0))
        while not self._stop_event.is_set():
            await asyncio.sleep(check_interval)
            self.buffer.flush_expired()

    async def _telemetry_loop(self) -> None:
        while not self._stop_event.is_set():
            await asyncio.sleep(self.config.telemetry_interval_sec)
            sig = self.buffer.feature_engine.latest_signal
            flushed = self.storage.total_flushed
            paper_st = self.buffer.live_paper.status_summary()
            if sig is not None:
                logger.info(
                    f"[TELEMETRY] mid={sig['midPrice']:.1f} "
                    f"| micro={sig['microPrice']:.2f} "
                    f"| spread={sig['spread']:.1f} "
                    f"| cvd5s={sig['cvdWindow5s']:+.2f} "
                    f"| cvd60s={sig['cvdWindow60s']:+.2f} "
                    f"| imb10={sig['imbalanceTop10']:+.2f} "
                    f"| lat={sig['latencyMs']}ms "
                    f"| paper={paper_st['state']}(trades={paper_st['completed_trades']}, "
                    f"net={paper_st['realized_net_bps']:+.2f}bps/${paper_st['realized_net_usd']:+.2f}) "
                    f"| flushed={flushed}"
                )

    async def _receive_loop(self, ws: websockets.ClientConnection) -> None:
        while not self._stop_event.is_set():
            raw_msg = await asyncio.wait_for(
                ws.recv(), timeout=self.config.ping_timeout_sec
            )
            if raw_msg == "pong":
                continue

            msg = json.loads(raw_msg)
            if "event" in msg:
                if msg["event"] == "error":
                    logger.error(f"OKX subscription error: {msg}")
                elif msg["event"] == "subscribe":
                    sub_arg = dict(msg.get("arg", {}))
                    if sub_arg.get("channel") == self.config.liquidation_channel:
                        sub_arg["instIdFilter"] = self.config.instrument
                    logger.info(f"Subscribed: {sub_arg}")
                elif msg["event"] == "unsubscribe":
                    logger.info(f"Unsubscribed: {msg.get('arg')}")
                continue

            channel = msg.get("arg", {}).get("channel")
            if channel == self.config.trades_channel:
                self.buffer.add_trades(msg)
            elif channel in ORDERBOOK_CHANNELS:
                ok = self.buffer.add_orderbook(msg)
                if not ok:
                    await self._resync_orderbook(ws)
            elif channel == self.config.funding_channel:
                self.buffer.add_funding(msg)
            elif channel == self.config.liquidation_channel:
                self.buffer.add_liquidations(msg)

    async def run(self) -> None:
        backoff = self.config.base_backoff_sec
        flush_task = asyncio.create_task(self._periodic_flush_loop())
        telemetry_task = asyncio.create_task(self._telemetry_loop())

        try:
            while not self._stop_event.is_set():
                heartbeat_task = None
                try:
                    self.buffer.orderbook_state.reset()
                    async with websockets.connect(
                        self.config.ws_url,
                        ping_interval=None,
                        ping_timeout=None,
                        max_queue=None,
                        compression=None,
                    ) as ws:
                        logger.info(f"Connected to {self.config.ws_url}")
                        backoff = self.config.base_backoff_sec

                        await ws.send(self._build_subscription_msg())
                        heartbeat_task = asyncio.create_task(self._heartbeat_loop(ws))

                        await self._receive_loop(ws)

                except (ConnectionClosed, asyncio.TimeoutError, OSError) as net_exc:
                    if self._stop_event.is_set():
                        break
                    counts = {k: len(v) for k, v in self.buffer.buffers.items()}
                    logger.warning(
                        f"Connection lost ({type(net_exc).__name__}: {net_exc}). "
                        f"Reconnecting in {backoff:.1f}s (RAM buffers={counts})..."
                    )
                    await asyncio.sleep(backoff)
                    backoff = min(backoff * 2.0, self.config.max_backoff_sec)

                except Exception as exc:
                    if self._stop_event.is_set():
                        break
                    logger.error(f"Unexpected error in WS loop: {exc}", exc_info=True)
                    await asyncio.sleep(backoff)
                    backoff = min(backoff * 2.0, self.config.max_backoff_sec)

                finally:
                    if heartbeat_task and not heartbeat_task.done():
                        heartbeat_task.cancel()
                        await asyncio.gather(heartbeat_task, return_exceptions=True)
        finally:
            for bg_task in (flush_task, telemetry_task):
                if not bg_task.done():
                    bg_task.cancel()
            await asyncio.gather(flush_task, telemetry_task, return_exceptions=True)
            await self.shutdown()

    async def shutdown(self) -> None:
        logger.info("Shutting down stream and flushing remaining RAM buffers...")
        self.buffer.flush_remaining()
        await self.storage.wait_all()
        logger.info(f"Shutdown complete. Total records flushed: {self.storage.total_flushed}")

    def stop(self) -> None:
        self._stop_event.set()
