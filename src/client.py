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
        self.buffer = MicroBatchBuffer(config.buffer_limit, self.storage)
        self._stop_event = asyncio.Event()

    def _build_subscription_msg(self) -> str:
        args = [
            {"channel": ch, "instId": self.config.instrument}
            for ch in self.config.channels
        ]
        return json.dumps({"op": "subscribe", "args": args})

    async def _heartbeat_loop(self, ws: websockets.ClientConnection) -> None:
        while not self._stop_event.is_set():
            await asyncio.sleep(self.config.ping_interval_sec)
            await ws.send("ping")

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
                    logger.error(f"Blad subskrypcji OKX: {msg}")
                elif msg["event"] == "subscribe":
                    logger.info(f"Zasubskrybowano kanal: {msg.get('arg')}")
                continue

            channel = msg.get("arg", {}).get("channel")
            if channel == "trades":
                self.buffer.add_trades(msg)
            elif channel in ORDERBOOK_CHANNELS:
                self.buffer.add_orderbook(msg)

    async def run(self) -> None:
        backoff = self.config.base_backoff_sec

        while not self._stop_event.is_set():
            heartbeat_task = None
            try:
                async with websockets.connect(
                    self.config.ws_url,
                    ping_interval=None,
                    ping_timeout=None,
                    max_queue=None,
                    compression=None,
                ) as ws:
                    logger.info(f"Polaczono z {self.config.ws_url}")
                    backoff = self.config.base_backoff_sec

                    await ws.send(self._build_subscription_msg())
                    heartbeat_task = asyncio.create_task(self._heartbeat_loop(ws))

                    await self._receive_loop(ws)

            except (ConnectionClosed, asyncio.TimeoutError, OSError) as net_exc:
                if self._stop_event.is_set():
                    break
                logger.warning(
                    f"Utrata polaczenia ({type(net_exc).__name__}: {net_exc}). "
                    f"Reconnect za {backoff:.1f}s (Bufory RAM: OB={len(self.buffer.orderbook_buffer)}, "
                    f"Trades={len(self.buffer.trades_buffer)})..."
                )
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2.0, self.config.max_backoff_sec)

            except Exception as exc:
                if self._stop_event.is_set():
                    break
                logger.error(f"Nieoczekiwany wyjatek w petli WS: {exc}", exc_info=True)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2.0, self.config.max_backoff_sec)

            finally:
                if heartbeat_task and not heartbeat_task.done():
                    heartbeat_task.cancel()
                    await asyncio.gather(heartbeat_task, return_exceptions=True)

        await self.shutdown()

    async def shutdown(self) -> None:
        logger.info("Zamykanie strumienia i zrzut pozostalych buforow z RAM na dysk...")
        self.buffer.flush_remaining()
        await self.storage.wait_all()
        logger.info("Zakonczono bezpiecznie.")

    def stop(self) -> None:
        self._stop_event.set()
